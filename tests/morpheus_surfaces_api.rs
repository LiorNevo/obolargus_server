//! HTTP contract tests for surface catalog and actions.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tower::ServiceExt;
use uuid::Uuid;

use obolargus_core::common::tx_pool;
use obolargus_core::morpheus::{persistence, surface_persistence};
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

#[tokio::test]
async fn catalog_and_surface_action_round_trip() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let owner = "morpheus-surface-api";
    let config = AppConfig {
        morpheus_enabled: true,
        omniroute_api_key: "test-key".to_string(),
        morpheus_actor_id: owner.to_string(),
        ..AppConfig::default()
    };
    let state = AppState::new(config, Some(pool.clone())).expect("state");
    let app = router(state.clone());
    let conversation = persistence::create_conversation(&pool, owner, Uuid::new_v4())
        .await
        .expect("conversation");
    let (user, agent, turn) = persistence::create_turn(
        &pool,
        owner,
        conversation.id,
        "Show the loads.",
        "surface-api-message-1",
    )
    .await
    .expect("turn");
    persistence::set_message_status(&pool, agent.id, "complete", None, None)
        .await
        .expect("agent complete");
    persistence::set_turn_status(&pool, turn.id, "completed", None, None, None)
        .await
        .expect("turn complete");
    let (surface, _revision) = surface_persistence::create_surface(
        &pool,
        conversation.id,
        agent.id,
        turn.id,
        state.morpheus.surfaces.version(),
        state.morpheus.surfaces.fingerprint(),
        "Loads",
        Some("loads"),
        json!([
            {"id": "root", "type": "SurfaceCard", "props": {"title": "Loads"}, "children": ["button"]},
            {"id": "button", "type": "Button", "props": {
                "label": "Refine",
                "action": {"event": {"name": "refine", "context": {"scope": "loads"}}}
            }}
        ]),
        json!({"rows": []}),
        2,
        12,
    )
    .await
    .expect("surface");

    let catalog = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/morpheus/surfaces/catalog")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("catalog");
    assert_eq!(catalog.status(), StatusCode::OK);
    let catalog = body_json(catalog).await;
    assert!(
        catalog["enabled"]
            .as_array()
            .is_some_and(|items| !items.is_empty())
    );
    assert!(
        catalog["excluded"]
            .as_array()
            .is_some_and(|items| { items.iter().any(|item| item["type"] == "ApprovalCard") })
    );

    let request = json!({
        "client_action_id": "surface-action-api-1",
        "revision": 1,
        "component_id": "button",
        "action": "refine",
        "values": {"scope": "loads"}
    });
    let action = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/morpheus/surfaces/{}/actions", surface.id))
                .header("content-type", "application/json")
                .body(Body::from(request.to_string()))
                .unwrap(),
        )
        .await
        .expect("action");
    assert_eq!(action.status(), StatusCode::ACCEPTED);
    let action = body_json(action).await;
    assert_eq!(action["action"]["status"], "accepted");
    assert_eq!(action["message"]["kind"], "surface_action");
    assert_eq!(action["action"]["surface_id"], surface.id.to_string());
    assert_eq!(
        action["message"]["metadata"]["surface_id"],
        surface.id.to_string()
    );
    assert_eq!(action["message"]["metadata"]["action"], "refine");

    let replay = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/morpheus/surfaces/{}/actions", surface.id))
                .header("content-type", "application/json")
                .body(Body::from(request.to_string()))
                .unwrap(),
        )
        .await
        .expect("replay");
    assert_eq!(replay.status(), StatusCode::ACCEPTED);
    let replay = body_json(replay).await;
    assert_eq!(replay["action"]["id"], action["action"]["id"]);

    let stale = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/morpheus/surfaces/{}/actions", surface.id))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "client_action_id": "surface-action-api-2",
                        "revision": 99,
                        "component_id": "button",
                        "action": "refine",
                        "values": {}
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("stale");
    assert_eq!(stale.status(), StatusCode::CONFLICT);
    let _ = user;
}

#[tokio::test]
async fn render_tool_creates_a_surface_and_projects_it() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let provider = wiremock::MockServer::start().await;
    let arguments = json!({
        "key": "loads",
        "title": "Data load history",
        "components": [
            {"id": "root", "type": "SurfaceCard", "props": {"title": "Loads"}, "children": ["table"]},
            {"id": "table", "type": "Table", "props": {"columns": [], "data": []}}
        ],
        "data": {"rows": []}
    })
    .to_string();
    let tool_chunk = json!({
        "choices": [{
            "delta": {
                "tool_calls": [{
                    "index": 0,
                    "id": "call_surface_1",
                    "function": {"name": "ui__render_surface", "arguments": arguments}
                }]
            }
        }]
    })
    .to_string();
    let first = format!(
        "data: {tool_chunk}\n\ndata: {}\n\ndata: [DONE]\n\n",
        json!({"choices":[{"delta":{},"finish_reason":"tool_calls"}]})
    );
    wiremock::Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/v1/chat/completions"))
        .respond_with(
            wiremock::ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(first),
        )
        .up_to_n_times(1)
        .mount(&provider)
        .await;
    let second = concat!(
        "data: {\"choices\":[{\"delta\":{\"content\":\"Here are the loads.\\n{{surface:loads}}\"}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
        "data: [DONE]\n\n"
    );
    wiremock::Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/v1/chat/completions"))
        .respond_with(
            wiremock::ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(second),
        )
        .mount(&provider)
        .await;

    let config = AppConfig {
        morpheus_enabled: true,
        omniroute_api_key: "test-key".to_string(),
        omniroute_base_url: format!("{}/v1", provider.uri()),
        morpheus_actor_id: "morpheus-surface-render".to_string(),
        ..AppConfig::default()
    };
    let app = router(AppState::new(config, Some(pool)).expect("state"));

    let created = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/morpheus/conversations")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "client_conversation_id": Uuid::new_v4() }).to_string(),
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
                    json!({
                        "content": "Show the data loads.",
                        "client_message_id": "surface-render-message-1"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("send");
    let turn_id = body_json(sent).await["turn"]["id"]
        .as_str()
        .expect("turn")
        .to_string();

    let mut detail = Value::Null;
    for _ in 0..60 {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/api/morpheus/turns/{turn_id}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("turn");
        detail = body_json(response).await;
        if detail["turn"]["status"] == "completed" {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(detail["turn"]["status"], "completed");
    assert_eq!(detail["surfaces"].as_array().expect("surfaces").len(), 1);
    assert_eq!(detail["surfaces"][0]["key"], "loads");
    assert_eq!(detail["surfaces"][0]["title"], "Data load history");
    assert!(
        detail["tool_calls"]
            .as_array()
            .expect("tools")
            .iter()
            .any(|call| call["kind"] == "surface_render")
    );
    assert!(
        detail["agent_message"]["content"]
            .as_str()
            .expect("content")
            .contains("{{surface:loads}}")
    );
    let requests = provider
        .received_requests()
        .await
        .expect("provider requests");
    let bodies: String = requests
        .iter()
        .map(|request| String::from_utf8_lossy(&request.body))
        .collect();
    assert!(bodies.contains("ui__render_surface"));
    assert!(bodies.contains("\"role\":\"tool\""));
}

#[tokio::test]
async fn historical_surface_requires_continue_mode() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let owner = "morpheus-surface-history";
    let config = AppConfig {
        morpheus_enabled: true,
        omniroute_api_key: "test-key".to_string(),
        morpheus_actor_id: owner.to_string(),
        ..AppConfig::default()
    };
    let state = AppState::new(config, Some(pool.clone())).expect("state");
    let app = router(state.clone());
    let conversation = persistence::create_conversation(&pool, owner, Uuid::new_v4())
        .await
        .expect("conversation");
    let (_, agent, turn) = persistence::create_turn(
        &pool,
        owner,
        conversation.id,
        "First question",
        "history-message-1",
    )
    .await
    .expect("first turn");
    persistence::set_message_status(&pool, agent.id, "complete", None, None)
        .await
        .expect("agent complete");
    persistence::set_turn_status(&pool, turn.id, "completed", None, None, None)
        .await
        .expect("turn complete");
    let (surface, _) = surface_persistence::create_surface(
        &pool,
        conversation.id,
        agent.id,
        turn.id,
        state.morpheus.surfaces.version(),
        state.morpheus.surfaces.fingerprint(),
        "Old answer",
        Some("old"),
        json!([{"id": "root", "type": "SurfaceText", "props": {"text": "Old"}}]),
        json!({}),
        1,
        2,
    )
    .await
    .expect("surface");
    let (_, agent2, turn2) = persistence::create_turn(
        &pool,
        owner,
        conversation.id,
        "Second question",
        "history-message-2",
    )
    .await
    .expect("second turn");
    persistence::set_message_status(&pool, agent2.id, "complete", None, None)
        .await
        .expect("agent2 complete");
    persistence::set_turn_status(&pool, turn2.id, "completed", None, None, None)
        .await
        .expect("turn2 complete");

    let action = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/morpheus/surfaces/{}/actions", surface.id))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "client_action_id": "history-action-1",
                        "revision": 1,
                        "component_id": "root",
                        "action": "act",
                        "values": {}
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("action");
    assert_eq!(action.status(), StatusCode::CONFLICT);
    let action = body_json(action).await;
    assert_eq!(action["error"]["code"], "continue_required");

    let continued = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/morpheus/surfaces/{}/actions", surface.id))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "client_action_id": "history-continue-1",
                        "revision": 1,
                        "component_id": "root",
                        "action": "continue",
                        "values": {},
                        "mode": "continue"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("continue");
    assert_eq!(continued.status(), StatusCode::ACCEPTED);
    let continued = body_json(continued).await;
    assert_eq!(continued["action"]["mode"], "continue");
    assert_eq!(continued["message"]["kind"], "surface_action");
}
