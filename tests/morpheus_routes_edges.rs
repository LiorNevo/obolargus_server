//! Morpheus route validation and not-found branches.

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

fn config(enabled: bool) -> AppConfig {
    AppConfig {
        morpheus_enabled: enabled,
        omniroute_api_key: "test-key".to_string(),
        morpheus_actor_id: "routes-edge-owner".to_string(),
        morpheus_max_message_chars: 20,
        morpheus_compaction_enabled: false,
        ..AppConfig::default()
    }
}

async fn app(pool: sqlx::PgPool, enabled: bool) -> axum::Router {
    router(AppState::new(config(enabled), Some(pool)).expect("state"))
}

#[tokio::test]
async fn message_validation_rejects_empty_long_and_bad_command_names() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let app = app(pool.clone(), true).await;
    let conversation = persistence::create_conversation(&pool, "routes-edge-owner", Uuid::new_v4())
        .await
        .expect("conversation");
    let uri = format!("/api/morpheus/conversations/{}/messages", conversation.id);
    for body in [
        json!({"content": " ", "client_message_id": "a"}),
        json!({"content": "x".repeat(50), "client_message_id": "b"}),
        json!({"content": "ok", "client_message_id": " "}),
        json!({"content": "ok", "client_message_id": "c", "command_name": "-bad"}),
        json!({"content": "ok", "client_message_id": "d", "command_name": "UPPER"}),
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(&uri)
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .expect("send");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
}

#[tokio::test]
async fn conversation_turn_and_message_reads_return_not_found() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let app = app(pool.clone(), true).await;
    for uri in [
        format!("/api/morpheus/conversations/{}", Uuid::new_v4()),
        format!(
            "/api/morpheus/conversations/{}/messages?before={}&limit=10",
            Uuid::new_v4(),
            Uuid::new_v4()
        ),
        format!("/api/morpheus/turns/{}", Uuid::new_v4()),
        format!("/api/morpheus/compactions/{}", Uuid::new_v4()),
    ] {
        let response = app
            .clone()
            .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .expect("get");
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }
}

#[tokio::test]
async fn compaction_routes_reject_missing_ids_and_disabled_features() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let app = app(pool.clone(), true).await;
    let conversation = persistence::create_conversation(&pool, "routes-edge-owner", Uuid::new_v4())
        .await
        .expect("conversation");
    let missing_id = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "/api/morpheus/conversations/{}/compact",
                    conversation.id
                ))
                .header("content-type", "application/json")
                .body(Body::from(json!({"client_compaction_id": " "}).to_string()))
                .unwrap(),
        )
        .await
        .expect("compact");
    assert_eq!(missing_id.status(), StatusCode::BAD_REQUEST);

    let disabled = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "/api/morpheus/conversations/{}/compact",
                    conversation.id
                ))
                .header("content-type", "application/json")
                .body(Body::from(json!({"client_compaction_id": "x"}).to_string()))
                .unwrap(),
        )
        .await
        .expect("disabled");
    assert_eq!(disabled.status(), StatusCode::CONFLICT);
    assert_eq!(
        body_json(disabled).await["error"]["code"],
        "compaction_unavailable"
    );
}

#[tokio::test]
async fn disabled_morpheus_routes_are_503() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let app = app(pool.clone(), false).await;
    let status = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/morpheus/status")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("status");
    assert_eq!(status.status(), StatusCode::OK);
    assert_eq!(body_json(status).await["enabled"], false);
    for uri in ["/api/morpheus/conversations", "/api/morpheus/tools"] {
        let response = app
            .clone()
            .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .expect("disabled");
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            body_json(response).await["error"]["code"],
            "morpheus_disabled"
        );
    }
}

#[tokio::test]
async fn stopping_a_terminal_turn_and_retrying_an_active_turn_are_idempotent_or_rejected() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let app = app(pool.clone(), true).await;
    let conversation = persistence::create_conversation(&pool, "routes-edge-owner", Uuid::new_v4())
        .await
        .expect("conversation");
    let (_user, _agent, turn) = persistence::create_turn(
        &pool,
        "routes-edge-owner",
        conversation.id,
        "Question",
        "routes-edge-turn",
    )
    .await
    .expect("turn");
    persistence::set_turn_status(&pool, turn.id, "completed", None, None, None)
        .await
        .expect("complete");
    let stopped = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/morpheus/turns/{}/stop", turn.id))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("stop");
    assert_eq!(stopped.status(), StatusCode::OK);
    assert_eq!(body_json(stopped).await["status"], "completed");

    let retry = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/morpheus/turns/{}/retry", turn.id))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("retry");
    assert_eq!(retry.status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn skill_load_route_validation_branches() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let app = app(pool.clone(), true).await;
    let conversation = persistence::create_conversation(&pool, "routes-edge-owner", Uuid::new_v4())
        .await
        .expect("conversation");
    let (_user, _agent, turn) = persistence::create_turn(
        &pool,
        "routes-edge-owner",
        conversation.id,
        "Question",
        "skill-route-edge",
    )
    .await
    .expect("turn");
    persistence::set_turn_status(&pool, turn.id, "awaiting_skill", None, None, None)
        .await
        .expect("status");
    let load = persistence::create_skill_load(
        &pool,
        turn.id,
        "edge-load",
        "market-review",
        "sha256:2222222222222222222222222222222222222222222222222222222222222222",
        "automatic",
        15,
    )
    .await
    .expect("load");
    for body in [
        json!({"fingerprint": "", "content": "x"}),
        json!({"fingerprint": "sha256:2222222222222222222222222222222222222222222222222222222222222222"}),
    ] {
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
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .expect("invalid");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
    let missing = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "/api/morpheus/turns/{}/skill-loads/{}",
                    turn.id,
                    Uuid::new_v4()
                ))
                .header("content-type", "application/json")
                .body(Body::from(json!({"available": false}).to_string()))
                .unwrap(),
        )
        .await
        .expect("missing");
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn compaction_list_and_stop_branches() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let app = app(pool.clone(), true).await;
    let missing_list = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/api/morpheus/conversations/{}/compactions?limit=500",
                    Uuid::new_v4()
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("list");
    assert_eq!(missing_list.status(), StatusCode::NOT_FOUND);

    let conversation = persistence::create_conversation(&pool, "routes-edge-owner", Uuid::new_v4())
        .await
        .expect("conversation");
    let record = persistence::create_compaction(
        &pool,
        conversation.id,
        None,
        Some("done"),
        "manual",
        "test",
    )
    .await
    .expect("compaction");
    persistence::set_compaction_status(&pool, record.id, "running", None, None)
        .await
        .expect("running");
    persistence::complete_compaction(
        &pool,
        record.id,
        "## Objective\n- x\n## Requirements\n- x\n## Decisions\n- x\n## Work State\n### Completed\n- x\n### Active\n- x\n### Blocked\n- x\n## Next Move\n- x\n## Relevant Workspace Context\n- x\n## Important Constraints\n- x",
        2,
        1,
        1,
        1,
        None,
        None,
    )
    .await
    .expect("complete");
    let stopped = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/morpheus/compactions/{}/stop", record.id))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("stop");
    assert_eq!(stopped.status(), StatusCode::OK);
    assert_eq!(body_json(stopped).await["status"], "completed");
}

#[tokio::test]
async fn retrying_a_missing_turn_is_not_found() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let app = app(pool, true).await;
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/morpheus/turns/{}/retry", Uuid::new_v4()))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("retry");
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}
