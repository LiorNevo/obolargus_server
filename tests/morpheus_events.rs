//! SSE projection tests for Morpheus turns.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tower::ServiceExt;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use obolargus_core::common::tx_pool;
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
async fn turn_stream_emits_snapshot_and_end() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let provider = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200).set_body_raw(
                concat!(
                    "data: {\"choices\":[{\"delta\":{\"content\":\"Hello from Morpheus.\"}}]}\n\n",
                    "data: [DONE]\n\n"
                )
                .as_bytes()
                .to_vec(),
                "text/event-stream",
            ),
        )
        .mount(&provider)
        .await;

    let config = AppConfig {
        morpheus_enabled: true,
        omniroute_api_key: "test-key".to_string(),
        omniroute_base_url: format!("{}/v1", provider.uri()),
        morpheus_actor_id: "morpheus-events-test".to_string(),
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
                    json!({ "client_conversation_id": uuid::Uuid::new_v4() }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("create");
    let conversation_id = body_json(created).await["id"]
        .as_str()
        .expect("conversation id")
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
                    json!({ "content": "Hi", "client_message_id": "events-test-1" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("send");
    assert_eq!(sent.status(), StatusCode::ACCEPTED);
    let turn_id = body_json(sent).await["turn"]["id"]
        .as_str()
        .expect("turn id")
        .to_string();

    let events = app
        .oneshot(
            Request::builder()
                .uri(format!("/api/morpheus/turns/{turn_id}/events"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("events");
    assert_eq!(events.status(), StatusCode::OK);
    let body = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        events.into_body().collect(),
    )
    .await
    .expect("stream timeout")
    .expect("stream body")
    .to_bytes();
    let text = String::from_utf8_lossy(&body);
    assert!(text.contains("event: snapshot"));
    assert!(text.contains("Hello from Morpheus."));
    assert!(text.contains("event: end"));
}

#[tokio::test]
async fn snapshot_includes_checkpoints_usage_skills_surfaces_and_approvals() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let owner = "morpheus-events-snapshot";
    let config = AppConfig {
        morpheus_enabled: true,
        omniroute_api_key: "test-key".to_string(),
        morpheus_actor_id: owner.to_string(),
        morpheus_sse_max_duration_seconds: 1,
        morpheus_sse_poll_ms: 50,
        ..AppConfig::default()
    };
    let state = AppState::new(config, Some(pool.clone())).expect("state");
    let app = router(state.clone());
    let conversation = obolargus_core::morpheus::persistence::create_conversation(
        &pool,
        owner,
        uuid::Uuid::new_v4(),
    )
    .await
    .expect("conversation");
    let (user, agent, turn) = obolargus_core::morpheus::persistence::create_turn(
        &pool,
        owner,
        conversation.id,
        "Show activity",
        "events-snapshot-1",
    )
    .await
    .expect("turn");
    obolargus_core::morpheus::persistence::set_message_content(&pool, agent.id, "Working.")
        .await
        .expect("content");
    obolargus_core::morpheus::persistence::set_message_status(
        &pool,
        agent.id,
        "streaming",
        None,
        None,
    )
    .await
    .expect("message status");
    obolargus_core::morpheus::persistence::set_turn_status(
        &pool, turn.id, "running", None, None, None,
    )
    .await
    .expect("turn status");

    let compaction = obolargus_core::morpheus::persistence::create_compaction(
        &pool,
        conversation.id,
        None,
        Some("events-compaction"),
        "manual",
        "test-model",
    )
    .await
    .expect("compaction");
    obolargus_core::morpheus::persistence::set_compaction_status(
        &pool,
        compaction.id,
        "running",
        None,
        None,
    )
    .await
    .expect("compaction running");
    obolargus_core::morpheus::persistence::complete_compaction(
        &pool,
        compaction.id,
        "## Objective\n- x\n## Requirements\n- x\n## Decisions\n- x\n## Work State\n### Completed\n- x\n### Active\n- x\n### Blocked\n- x\n## Next Move\n- x\n## Relevant Workspace Context\n- x\n## Important Constraints\n- x",
        user.seq + 1,
        user.seq,
        10,
        5,
        Some(3),
        Some(2),
    )
    .await
    .expect("compaction complete");
    obolargus_core::morpheus::persistence::insert_usage(
        &pool,
        conversation.id,
        turn.id,
        agent.id,
        1,
        &state.config.morpheus_model,
        obolargus_core::morpheus::usage::ProviderUsage {
            input_tokens: 10,
            cached_tokens: 2,
            output_tokens: 3,
            reasoning_tokens: 0,
            total_tokens: 15,
        },
        json!({"prompt_tokens": 10}),
    )
    .await
    .expect("usage");
    obolargus_core::morpheus::persistence::create_skill_load(
        &pool,
        turn.id,
        "call-skill",
        "market-review",
        "sha256:0000000000000000000000000000000000000000000000000000000000000000",
        "automatic",
        15,
    )
    .await
    .expect("skill load");

    let (surface, _revision) = obolargus_core::morpheus::surface_persistence::create_surface(
        &pool,
        conversation.id,
        agent.id,
        turn.id,
        state.morpheus.surfaces.version(),
        state.morpheus.surfaces.fingerprint(),
        "Snapshot",
        Some("snapshot"),
        json!([{"id": "root", "type": "SurfaceCard", "props": {"title": "Snapshot"}}]),
        json!({}),
        1,
        4,
    )
    .await
    .expect("surface");

    let call = obolargus_core::morpheus::persistence::insert_tool_call(
        &pool,
        turn.id,
        "call-approval",
        "assets.search",
        1,
        json!({"query": "AAPL"}),
        "Search AAPL",
        "read",
        "awaiting_approval",
    )
    .await
    .expect("tool call");
    obolargus_core::morpheus::persistence::create_approval(
        &pool,
        turn.id,
        "tool",
        call.id,
        "context-hash",
        300,
        10,
    )
    .await
    .expect("approval");

    let events = app
        .oneshot(
            Request::builder()
                .uri(format!("/api/morpheus/turns/{}/events", turn.id))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("events");
    assert_eq!(events.status(), StatusCode::OK);
    let body = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        events.into_body().collect(),
    )
    .await
    .expect("stream timeout")
    .expect("stream body")
    .to_bytes();
    let text = String::from_utf8_lossy(&body);
    assert!(text.contains("event: snapshot"));
    assert!(text.contains("\"compactions\""));
    assert!(text.contains("\"context_usage\""));
    assert!(text.contains("\"skill_loads\""));
    assert!(text.contains("event: approval.request"));
    assert!(text.contains("Snapshot"));
    let _ = surface;
}

#[tokio::test]
async fn live_stream_emits_compaction_context_and_skill_requests() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let owner = "morpheus-events-live";
    let config = AppConfig {
        morpheus_enabled: true,
        omniroute_api_key: "test-key".to_string(),
        morpheus_actor_id: owner.to_string(),
        morpheus_sse_max_duration_seconds: 2,
        morpheus_sse_poll_ms: 50,
        ..AppConfig::default()
    };
    let state = AppState::new(config, Some(pool.clone())).expect("state");
    let app = router(state.clone());
    let conversation = obolargus_core::morpheus::persistence::create_conversation(
        &pool,
        owner,
        uuid::Uuid::new_v4(),
    )
    .await
    .expect("conversation");
    let (_user, agent, turn) = obolargus_core::morpheus::persistence::create_turn(
        &pool,
        owner,
        conversation.id,
        "Live",
        "events-live-1",
    )
    .await
    .expect("turn");
    obolargus_core::morpheus::persistence::set_message_content(&pool, agent.id, "Working.")
        .await
        .expect("content");
    obolargus_core::morpheus::persistence::set_turn_status(
        &pool, turn.id, "running", None, None, None,
    )
    .await
    .expect("turn status");
    let agent_id = agent.id;
    let conversation_id = conversation.id;
    let turn_id = turn.id;
    let model = state.config.morpheus_model.clone();
    let background_pool = pool.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        let compaction = obolargus_core::morpheus::persistence::create_compaction(
            &background_pool,
            conversation_id,
            None,
            Some("live-compaction"),
            "manual",
            "test-model",
        )
        .await
        .expect("compaction");
        obolargus_core::morpheus::persistence::set_compaction_status(
            &background_pool,
            compaction.id,
            "running",
            None,
            None,
        )
        .await
        .expect("running");
        obolargus_core::morpheus::persistence::insert_usage(
            &background_pool,
            conversation_id,
            turn_id,
            agent_id,
            1,
            &model,
            obolargus_core::morpheus::usage::ProviderUsage {
                input_tokens: 100,
                cached_tokens: 0,
                output_tokens: 10,
                reasoning_tokens: 0,
                total_tokens: 110,
            },
            json!({"prompt_tokens": 100}),
        )
        .await
        .expect("usage");
        obolargus_core::morpheus::persistence::create_skill_load(
            &background_pool,
            turn_id,
            "live-skill",
            "market-review",
            "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "automatic",
            15,
        )
        .await
        .expect("skill");
    });

    let events = app
        .oneshot(
            Request::builder()
                .uri(format!("/api/morpheus/turns/{turn_id}/events"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("events");
    assert_eq!(events.status(), StatusCode::OK);
    let body = tokio::time::timeout(
        std::time::Duration::from_secs(6),
        events.into_body().collect(),
    )
    .await
    .expect("stream timeout")
    .expect("stream body")
    .to_bytes();
    let text = String::from_utf8_lossy(&body);
    assert!(text.contains("event: compaction"), "{text}");
    assert!(text.contains("event: context"), "{text}");
    assert!(text.contains("event: skill.request"), "{text}");
}
